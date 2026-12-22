import logging
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path
from database import DatabaseUnavailable
from storages.prediction_cache import get_prediction_cache

from repositories.tasks import TaskRepository, get_task_repository
from services.audit import write_prediction
from repositories.items import ItemRepository, get_item_repository
from schemas import PredictionRequest, SimplePredictionRequest
from services.moderation import ModerationService, get_moderation_service
from services.bulkhead import ModelBulkhead, ModelOverloaded, get_model_bulkhead

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    responses={400: {"description": "Invalid request"}, 500: {"description": "Prediction failed"}, 503: {"description": "Model timeout"}},
)
async def predict(
    item: PredictionRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
    bulkhead: Annotated[ModelBulkhead, Depends(get_model_bulkhead)],
) -> bool:
    try:
        result = await bulkhead.predict(service, item)
        background_tasks.add_task(write_prediction, item.item_id, result, '/predict')
        return result
    except TimeoutError as exc:
        raise HTTPException(status_code=503, detail='Model timed out; use /async_predict for a result') from exc
    except (DatabaseUnavailable, ModelOverloaded):
        raise
    except Exception as exc:
        logger.exception("Prediction failed")
        raise HTTPException(status_code=500, detail="Internal server error") from exc


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Invalid request"},
        404: {"description": "Advertisement not found"},
        500: {"description": "Prediction failed"},
        503: {"description": "Model timeout or PostgreSQL unavailable"},
    },
)
async def simple_predict(
    request: SimplePredictionRequest,
    background_tasks: BackgroundTasks,
    repository: Annotated[ItemRepository, Depends(get_item_repository)],
    cache: Annotated[object, Depends(get_prediction_cache)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
    bulkhead: Annotated[ModelBulkhead, Depends(get_model_bulkhead)],
) -> bool:
    try:
        candidate = await cache.get_prediction_candidate(request.item_id) if cache else None
        item = await repository.get_prediction_data(request.item_id)
        if item is not None:
            # Validate against current data even if Redis missed an invalidation.
            result = cache.validate_prediction(item, candidate) if cache else None
            if result is None:
                result = await bulkhead.predict(service, item)
                if cache:
                    await cache.set_prediction(item, result)
            background_tasks.add_task(write_prediction, request.item_id, result, '/simple_predict')
            return result
    except TimeoutError as exc:
        raise HTTPException(status_code=503, detail='Model timed out; use /async_predict for a result') from exc
    except (DatabaseUnavailable, ModelOverloaded):
        raise
    except Exception as exc:
        logger.exception("Prediction by item ID failed")
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    raise HTTPException(status_code=404, detail="Advertisement not found")


@router.post('/async_predict')
async def async_predict(request: SimplePredictionRequest, repository: Annotated[TaskRepository, Depends(get_task_repository)]):
    task_id = await repository.create(request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail='Advertisement not found')
    return {'task_id': task_id, 'status': 'pending'}


@router.get('/moderation_result/{task_id}')
async def moderation_result(task_id: Annotated[int, Path(gt=0, le=2147483647)],
                            repository: Annotated[TaskRepository, Depends(get_task_repository)]):
    row = await repository.get(task_id)
    if row is None:
        raise HTTPException(status_code=404, detail='Task not found')
    return dict(row)


@router.post('/close')
async def close(request: SimplePredictionRequest, repository: Annotated[TaskRepository, Depends(get_task_repository)]):
    if not await repository.close_item(request.item_id):
        raise HTTPException(status_code=404, detail='Advertisement not found')
    return {'item_id': request.item_id, 'is_closed': True}
