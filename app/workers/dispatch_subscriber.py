"""Vercel Queues push-mode subscriber for async order dispatch."""

from vercel.queue import Message, RetryAfter, subscribe

from app.core.redis_client import get_redis
from app.db.session import get_session_factory
from app.services.dispatch import process_dispatch_job
from app.services.queue_bus import DISPATCH_TOPIC


@subscribe(topic=DISPATCH_TOPIC)
async def handle_dispatch_message(message: Message[dict[str, object]]) -> None:
    """Handle queued dispatch events delivered by Vercel Queues."""
    payload = message.payload
    order_id = str(payload.get("order_id", ""))
    attempt = int(payload.get("attempt", 1) or 1)
    if not order_id:
        return

    session_factory = get_session_factory()
    redis = get_redis()
    try:
        async with session_factory() as db:
            await process_dispatch_job(db=db, redis=redis, order_id=order_id, attempt=attempt)
    except Exception as exc:
        delay = min(60, 2 ** min(5, message.metadata.delivery_count) * 2)
        raise RetryAfter(delay) from exc
