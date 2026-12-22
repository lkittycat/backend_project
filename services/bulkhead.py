import asyncio
from contextlib import asynccontextmanager

from fastapi import Request

from metrics import model_in_flight, model_rejected
from services.moderation import predict_with_timeout


class ModelOverloaded(Exception):
    pass


class ModelBulkhead:
    """One semaphore per API process; zero disables the limit for experiments."""

    def __init__(self, capacity, queue_timeout):
        self.semaphore = asyncio.Semaphore(capacity) if capacity else None
        self.queue_timeout = queue_timeout

    @asynccontextmanager
    async def slot(self):
        if self.semaphore is not None:
            try:
                async with asyncio.timeout(self.queue_timeout):
                    await self.semaphore.acquire()
            except TimeoutError as exc:
                model_rejected.inc()
                raise ModelOverloaded('Model capacity exhausted; retry later') from exc
        model_in_flight.inc()
        try:
            yield
        finally:
            model_in_flight.dec()
            if self.semaphore is not None:
                self.semaphore.release()

    async def predict(self, service, item):
        async with self.slot():
            return await predict_with_timeout(service, item)


def get_model_bulkhead(request: Request) -> ModelBulkhead:
    return request.app.state.model_bulkhead
