import asyncpg
from fastapi import Request

from schemas import Item, ItemCreate, PredictionRequest


class ItemRepository:
    def __init__(self, pool: asyncpg.Pool | asyncpg.Connection) -> None:
        self.pool = pool

    async def create(self, item: ItemCreate) -> Item:
        row = await self.pool.fetchrow(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, seller_id, name, description, category, images_qty
            """,
            item.seller_id, item.name, item.description, item.category, item.images_qty,
        )
        return Item(**dict(row))

    async def get_prediction_data(self, item_id: int) -> PredictionRequest | None:
        row = await self.pool.fetchrow(
            """
            SELECT i.id AS item_id, i.seller_id, u.is_verified AS is_verified_seller,
                   i.name, i.description, i.category, i.images_qty
            FROM items AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1 AND NOT i.is_closed
            """,
            item_id,
        )
        return PredictionRequest(**dict(row)) if row is not None else None


def get_item_repository(request: Request) -> ItemRepository:
    return ItemRepository(request.app.state.pool)
