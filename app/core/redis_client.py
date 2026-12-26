"""Shared async Redis client lifecycle helper using a blocking connection pool."""

import redis.asyncio as aioredis

from app.core.config import get_settings

_redis_client: aioredis.Redis | None = None


def get_redis() -> aioredis.Redis:
    """Return lazily initialized async Redis client (supports redis:// and rediss://)."""
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        pool = aioredis.BlockingConnectionPool.from_url(
            settings.redis_url,
            max_connections=250,
            timeout=15.0,
            encoding="utf-8",
            decode_responses=True,
            health_check_interval=30,
        )
        _redis_client = aioredis.Redis(connection_pool=pool)
    return _redis_client


async def close_redis() -> None:
    """Close shared Redis connection pool."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
    _redis_client = None
