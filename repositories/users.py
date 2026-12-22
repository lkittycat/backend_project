import asyncpg

from schemas import User, UserCreate


class UserRepository:
    def __init__(self, pool: asyncpg.Pool | asyncpg.Connection) -> None:
        self.pool = pool

    async def create(self, user: UserCreate) -> User:
        row = await self.pool.fetchrow(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id, first_name, last_name, is_verified, violations_qty
            """,
            user.first_name, user.last_name, user.is_verified, user.violations_qty,
        )
        return User(**dict(row))
