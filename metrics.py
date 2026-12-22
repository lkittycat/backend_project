from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram

# Millisecond cache hits, the 500 ms latency SLO, the 3 s timeout and the
# original model's 6 s upper bound each have buckets (including exact SLO bound).
BUCKETS = (.001, .005, .01, .025, .05, .1, .2, .3, .5, 1, 2, 3, 4, 6, 10)
http_requests = Counter('http_requests_total', 'HTTP requests', ['method', 'path', 'status'])
http_duration = Histogram('http_request_duration_seconds', 'HTTP response latency', ['method', 'path'], buckets=BUCKETS)
http_in_flight = Gauge('http_in_flight_requests', 'Active HTTP requests')
model_predictions = Counter('model_predictions_total', 'Model outcomes', ['result'])
model_in_flight = Gauge('model_in_flight', 'Active synchronous model calls')
model_rejected = Counter('model_rejected_total', 'Synchronous calls rejected by model bulkhead')
model_duration = Histogram('model_prediction_duration_seconds', 'Model latency', buckets=BUCKETS)
cache_requests = Counter('cache_requests_total', 'Cache lookups and errors', ['result'])
moderation_messages = Counter('moderation_messages_total', 'Message outcomes', ['status'])
moderation_retries = Counter('moderation_retries_total', 'Temporary error retries')
moderation_dlq = Counter('moderation_dlq_total', 'Messages sent to DLQ')
moderation_e2e = Histogram('moderation_task_e2e_seconds', 'Task creation to saved result', buckets=(.1, .5, 1, 2, 5, 10, 30, 60, 120, 300, 600))
db_pool_in_use = Gauge('db_pool_in_use', 'Connections currently held')
db_pool_acquire_duration = Histogram('db_pool_acquire_duration_seconds', 'Connection acquisition latency', buckets=(.001, .005, .01, .025, .05, .1, .2, .5, 1))
db_pool_timeouts = Counter('db_pool_acquire_timeouts_total', 'Connection acquisition timeouts')
outbox_unpublished = Gauge('outbox_unpublished', 'Unpublished outbox rows')
outbox_oldest_age = Gauge('outbox_oldest_unpublished_age_seconds', 'Oldest unpublished row age')
for value in ('violation', 'ok', 'error', 'timeout'):
    model_predictions.labels(value)
for value in ('hit', 'miss', 'error'):
    cache_requests.labels(value)
for value in ('completed', 'duplicate', 'failed'):
    moderation_messages.labels(value)


class MetricsMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http' or scope['path'] in ('/metrics', '/health/live', '/health/ready'):
            return await self.app(scope, receive, send)
        start = perf_counter()
        status = 500
        recorded = False
        http_in_flight.inc()

        def record():
            nonlocal recorded
            if recorded:
                return
            recorded = True
            route = scope.get('route')
            path = getattr(route, 'path', 'unmatched')
            http_requests.labels(scope['method'], path, str(status)).inc()
            http_duration.labels(scope['method'], path).observe(perf_counter() - start)
            http_in_flight.dec()

        async def measured_send(message):
            nonlocal status
            if message['type'] == 'http.response.start':
                status = message['status']
            await send(message)
            if message['type'] == 'http.response.body' and not message.get('more_body', False):
                record()
        try:
            await self.app(scope, receive, measured_send)
        finally:
            record()


# prometheus_client's default ProcessCollector is Linux-only. Expose a portable
# counter as well so macOS host runs have the same CPU diagnostic as Linux.
class RuntimeCpuCollector:
    def collect(self):
        import resource
        from prometheus_client.core import CounterMetricFamily
        usage = resource.getrusage(resource.RUSAGE_SELF)
        yield CounterMetricFamily('runtime_process_cpu_seconds', 'Process CPU seconds', value=usage.ru_utime + usage.ru_stime)


from prometheus_client import REGISTRY
REGISTRY.register(RuntimeCpuCollector())
