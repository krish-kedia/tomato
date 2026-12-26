"""Async queue abstraction supporting Vercel Queues (production) and Redis Streams/ZSET (local)."""

import json
import os
import time
from typing import Any
from uuid import uuid4

from app.core.config import get_settings
from app.core.redis_client import get_redis

DISPATCH_TOPIC = "dispatch"
REDIS_STREAM_KEY = "tomato:dispatch:stream"
REDIS_DELAYED_ZSET_KEY = "tomato:dispatch:delayed"
REDIS_CONSUMER_GROUP = "tomato_dispatch_workers"


def resolve_queue_backend() -> str:
    """Choose 'vercel' on Vercel deployments or when devserver is targeted, else 'redis'."""
    settings = get_settings()
    if settings.queue_backend in {"vercel", "redis"}:
        return settings.queue_backend
    if os.getenv("VERCEL") == "1" or os.getenv("VERCEL_QUEUE_BASE_URL"):
        return "vercel"
    return "redis"


async def enqueue_dispatch(
    *,
    order_id: str,
    reason: str = "order_ready",
    delay_seconds: int = 0,
    attempt: int = 1,
    idempotency_key: str | None = None,
) -> str | None:
    """Publish a dispatch job onto the async queue (never executes dispatch inline)."""
    payload: dict[str, Any] = {
        "order_id": order_id,
        "reason": reason,
        "attempt": attempt,
        "enqueued_at": time.time(),
    }
    backend = resolve_queue_backend()

    if backend == "vercel":
        from vercel.queue import QueueClient, send

        settings = get_settings()
        kwargs: dict[str, Any] = {}
        if delay_seconds > 0:
            kwargs["delay"] = delay_seconds
        if idempotency_key:
            kwargs["idempotency_key"] = idempotency_key
        if settings.vercel_queue_region:
            client = QueueClient(region=settings.vercel_queue_region)
            msg_id = await client.send(DISPATCH_TOPIC, payload, **kwargs)
        else:
            msg_id = await send(DISPATCH_TOPIC, payload, **kwargs)
        return str(msg_id) if msg_id is not None else None

    redis = get_redis()
    serialized = json.dumps(payload)
    if delay_seconds > 0:
        score = time.time() + delay_seconds
        member = json.dumps({**payload, "nonce": uuid4().hex[:8]})
        await redis.zadd(REDIS_DELAYED_ZSET_KEY, {member: score})
        return f"delayed:{score}"

    entry_id = await redis.xadd(REDIS_STREAM_KEY, {"payload": serialized})
    return str(entry_id)
