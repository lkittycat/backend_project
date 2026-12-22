from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, StringConstraints

PositiveId = Annotated[StrictInt, Field(gt=0)]
NonEmptyText = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]


class PredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seller_id: PositiveId
    is_verified_seller: StrictBool
    item_id: PositiveId
    name: NonEmptyText
    description: NonEmptyText
    category: PositiveId
    images_qty: Annotated[StrictInt, Field(ge=0)]


DatabaseId = Annotated[StrictInt, Field(gt=0, le=2147483647)]
DatabaseCount = Annotated[StrictInt, Field(ge=0, le=2147483647)]


class SimplePredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    item_id: DatabaseId


class UserCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    first_name: NonEmptyText
    last_name: NonEmptyText
    is_verified: StrictBool = False
    violations_qty: DatabaseCount = 0


class User(UserCreate):
    id: DatabaseId


class ItemCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seller_id: DatabaseId
    name: NonEmptyText
    description: NonEmptyText
    category: DatabaseId
    images_qty: DatabaseCount


class Item(ItemCreate):
    id: DatabaseId
