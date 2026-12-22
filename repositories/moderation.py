from schemas import PredictionRequest


class ModerationRepository:
    def has_violation(self, item: PredictionRequest) -> bool:
        return not item.is_verified_seller and item.images_qty == 0
