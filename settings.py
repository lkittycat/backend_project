import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    model_delay_min_s: float = float(os.getenv('MODEL_DELAY_MIN_S', '0.1'))
    model_delay_max_s: float = float(os.getenv('MODEL_DELAY_MAX_S', '6'))
    model_failure_rate: float = float(os.getenv('MODEL_FAILURE_RATE', '0'))
    model_timeout_s: float = float(os.getenv('MODEL_TIMEOUT_S', '3'))
    model_max_concurrency: int = int(os.getenv('MODEL_MAX_CONCURRENCY', '32'))
    model_queue_timeout_s: float = float(os.getenv('MODEL_QUEUE_TIMEOUT_S', '0.01'))
    prediction_cache_enabled: bool = os.getenv('PREDICTION_CACHE_ENABLED', 'true').lower() == 'true'
    db_acquire_timeout_s: float = float(os.getenv('DB_ACQUIRE_TIMEOUT_S', '0.2'))

    def __post_init__(self):
        if not (0 <= self.model_delay_min_s <= self.model_delay_max_s):
            raise ValueError('Invalid model delay bounds')
        if not 0 <= self.model_failure_rate <= 1:
            raise ValueError('MODEL_FAILURE_RATE must be between 0 and 1')
        if self.model_timeout_s <= 0 or self.db_acquire_timeout_s <= 0:
            raise ValueError('Timeouts must be positive')
        if self.model_max_concurrency < 0 or self.model_queue_timeout_s <= 0:
            raise ValueError('Concurrency must be nonnegative and queue timeout positive')


settings = Settings()
