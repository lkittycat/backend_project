"""Request context and JSON logs shared by API, relay and worker."""
import json
import logging
import os
import re
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

trace_id = ContextVar('trace_id', default='-')
logger = logging.getLogger(__name__)


def normalize_trace_id(value):
    # Bound untrusted headers and prevent control characters in downstream headers.
    if isinstance(value, bytes):
        value = value.decode('ascii', errors='replace')
    return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9._:-]{1,128}', value) else uuid4().hex


class JsonFormatter(logging.Formatter):
    def format(self, record):
        data = dict(timestamp=datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
                    level=record.levelname, logger=record.name, trace_id=trace_id.get(),
                    message=record.getMessage())
        for key in ('task_id', 'event_id', 'method', 'path', 'status', 'attempt'):
            if hasattr(record, key):
                data[key] = getattr(record, key)
        if record.exc_info:
            data['exception'] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False)


def configure_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    handlers = [handler]
    if filename := os.getenv('LOG_FILE'):
        Path(filename).parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(filename, encoding='utf-8')
        file_handler.setFormatter(JsonFormatter())
        handlers.append(file_handler)
    root = logging.getLogger()
    root.handlers[:] = handlers
    root.setLevel(logging.INFO)
    for name in ('uvicorn', 'uvicorn.error', 'uvicorn.access'):
        log = logging.getLogger(name)
        log.handlers.clear()
        log.propagate = True


class TraceMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http':
            return await self.app(scope, receive, send)
        headers = dict(scope.get('headers', []))
        token = trace_id.set(normalize_trace_id(headers.get(b'x-request-id')))
        started = False
        status = 500

        async def traced_send(message):
            nonlocal started, status
            if message['type'] == 'http.response.start':
                started = True
                status = message['status']
                message = dict(message, headers=[(key, value) for key, value in message.get('headers', [])
                                                 if key.lower() != b'x-request-id'] +
                               [(b'x-request-id', trace_id.get().encode('ascii'))])
            await send(message)

        try:
            await self.app(scope, receive, traced_send)
        except Exception:
            logger.exception('Unhandled request error')
            if not started:
                await traced_send({'type': 'http.response.start', 'status': 500,
                                   'headers': [(b'content-type', b'application/json')]})
                await traced_send({'type': 'http.response.body', 'body': b'{"detail":"Internal server error"}'})
            raise
        finally:
            logger.info('HTTP request completed', extra=dict(method=scope['method'],
                        path=getattr(scope.get('route'), 'path', 'unmatched'), status=status))
            trace_id.reset(token)
