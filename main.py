import asyncio

from fastapi import FastAPI, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from metrics import MetricsMiddleware
from database import DatabaseUnavailable
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from database import lifespan
from routers.predict import router
from services.bulkhead import ModelBulkhead, ModelOverloaded
from settings import settings
from tracing import TraceMiddleware, configure_logging

configure_logging()

app = FastAPI(title="Advertisement moderation API", lifespan=lifespan)
app.include_router(router)
app.add_middleware(MetricsMiddleware)
app.add_middleware(TraceMiddleware)
app.state.model_bulkhead = ModelBulkhead(settings.model_max_concurrency, settings.model_queue_timeout_s)


@app.exception_handler(ModelOverloaded)
async def model_overloaded(request: Request, exc: ModelOverloaded):
    return JSONResponse(status_code=503, content={'detail': str(exc)}, headers={'Retry-After': '1'})


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(status_code=400, content={"detail": jsonable_encoder(exc.errors())})


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.exception_handler(DatabaseUnavailable)
async def database_unavailable(request: Request, exc: DatabaseUnavailable):
    return JSONResponse(status_code=503, content={'detail': 'PostgreSQL unavailable or connection pool exhausted'})


@app.get('/metrics', include_in_schema=False)
async def metrics():
    return Response(generate_latest(), headers={'Content-Type': CONTENT_TYPE_LATEST})


@app.get('/health/live')
async def live():
    return {'status': 'ok'}


@app.get('/health/ready')
async def ready(request: Request):
    dependencies = {}
    try:
        async with asyncio.timeout(.5):
            await request.app.state.pool.fetchval('SELECT 1')
        dependencies['postgresql'] = 'ok'
    except Exception:
        dependencies['postgresql'] = 'unavailable'
    try:
        async with asyncio.timeout(.3):
            await request.app.state.prediction_cache.redis.ping()
        dependencies['redis'] = 'ok'
    except Exception:
        dependencies['redis'] = 'unavailable'
    status = 'unavailable' if dependencies['postgresql'] != 'ok' else (
        'degraded' if dependencies['redis'] != 'ok' else 'ok')
    return JSONResponse(status_code=503 if status == 'unavailable' else 200,
                        content={'status': status, 'dependencies': dependencies})
