import asyncpg
from app.config import settings
from app.logging_config import logger

_pool = None

async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        logger.info("Initializing PostgreSQL connection pool...")
        # Clean potential line endings or whitespace from settings.DATABASE_URL
        dsn = settings.DATABASE_URL.strip()
        _pool = await asyncpg.create_pool(
            dsn=dsn,
            min_size=1,
            max_size=10
        )
    return _pool

async def close_pool():
    global _pool
    if _pool is not None:
        logger.info("Closing PostgreSQL connection pool...")
        await _pool.close()
        _pool = None

async def execute(query: str, *args):
    pool = await get_pool()
    async with pool.acquire() as conn:
        return await conn.execute(query, *args)

async def fetch(query: str, *args):
    pool = await get_pool()
    async with pool.acquire() as conn:
        return await conn.fetch(query, *args)

async def fetchrow(query: str, *args):
    pool = await get_pool()
    async with pool.acquire() as conn:
        return await conn.fetchrow(query, *args)
