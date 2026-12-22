import asyncio
import inspect
import random
from time import perf_counter

from metrics import model_duration, model_predictions
from repositories.moderation import ModerationRepository
from schemas import PredictionRequest
from settings import settings


class ModelError(Exception):
    pass


class ModerationService:
    def __init__(self, repository: ModerationRepository) -> None:
        self.repository = repository

    async def predict(self, item: PredictionRequest) -> bool:
        await asyncio.sleep(random.uniform(settings.model_delay_min_s, settings.model_delay_max_s))
        if random.random() < settings.model_failure_rate:
            raise ModelError('Injected model failure')
        return self.repository.has_violation(item)


async def predict_with_timeout(service, item):
    started = perf_counter()
    try:
        async with asyncio.timeout(settings.model_timeout_s):
            # Support synchronous model adapters without blocking the event loop.
            if inspect.iscoroutinefunction(service.predict):
                result = await service.predict(item)
            else:
                result = await asyncio.to_thread(service.predict, item)
        model_predictions.labels('violation' if result else 'ok').inc()
        return result
    except TimeoutError:
        model_predictions.labels('timeout').inc()
        raise
    except Exception:
        model_predictions.labels('error').inc()
        raise
    finally:
        model_duration.observe(perf_counter() - started)


def get_moderation_service() -> ModerationService:
    return ModerationService(ModerationRepository())
