"""Local Redis Streams + Delayed ZSET async dispatch worker & offline rider reaper."""

import asyncio
import json
import time

import structlog
from redis.exceptions import ResponseError
from sqlalchemy import select, update

from app.core.config import get_settings
from app.core.redis_client import get_redis
from app.db.models import Order, Rider, utcnow
from app.db.session import get_session_factory
from app.services.dispatch import process_dispatch_job
from app.services.geo import RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY, rider_online_key
from app.services.queue_bus import (
    REDIS_CONSUMER_GROUP,
    REDIS_DELAYED_ZSET_KEY,
    REDIS_STREAM_KEY,
    enqueue_dispatch,
)

logger = structlog.get_logger(__name__)

POP_DUE_DELAYED_LUA = """
local zkey = KEYS[1]
local now = tonumber(ARGV[1])
local items = redis.call('ZRANGEBYSCORE', zkey, '-inf', now, 'LIMIT', 0, 50)
if #items > 0 then
    redis.call('ZREM', zkey, unpack(items))
end
return items
"""


async def _ensure_consumer_group() -> None:
    redis = get_redis()
    try:
        await redis.xgroup_create(
            name=REDIS_STREAM_KEY,
            groupname=REDIS_CONSUMER_GROUP,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def run_stream_consumer(stop_event: asyncio.Event, consumer_name: str = "worker-1") -> None:
    """Consume immediate dispatch jobs concurrently from Redis Streams."""
    await _ensure_consumer_group()
    redis = get_redis()
    session_factory = get_session_factory()
    sem = asyncio.Semaphore(16)
    in_flight: set[asyncio.Task[None]] = set()

    async def _handle_message(msg_id: str, fields: dict[str, str]) -> None:
        try:
            payload = json.loads(fields.get("payload", "{}"))
            order_id = str(payload.get("order_id", ""))
            attempt = int(payload.get("attempt", 1) or 1)
            if order_id:
                async with session_factory() as db:
                    await process_dispatch_job(
                        db=db, redis=redis, order_id=order_id, attempt=attempt
                    )
        except Exception as exc:
            logger.warning("dispatch_job_failed", msg_id=msg_id, error=str(exc))
        finally:
            try:
                await redis.xack(REDIS_STREAM_KEY, REDIS_CONSUMER_GROUP, msg_id)
            except Exception as exc:
                logger.debug("dispatch_xack_skipped", msg_id=msg_id, error=str(exc))
            sem.release()

    try:
        while not stop_event.is_set():
            try:
                entries = await redis.xreadgroup(
                    groupname=REDIS_CONSUMER_GROUP,
                    consumername=consumer_name,
                    streams={REDIS_STREAM_KEY: ">"},
                    count=20,
                    block=300,
                )
                if not entries:
                    continue
                for _, messages in entries:
                    for msg_id, fields in messages:
                        await sem.acquire()
                        task = asyncio.create_task(_handle_message(msg_id, fields))
                        in_flight.add(task)
                        task.add_done_callback(in_flight.discard)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("stream_consumer_error", error=str(exc))
                await asyncio.sleep(0.5)
    finally:
        for task in list(in_flight):
            task.cancel()
        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)


async def run_delayed_scheduler_and_reaper(stop_event: asyncio.Event) -> None:
    """Promote due delayed dispatch jobs promptly over Redis without blocking on DB maintenance."""
    redis = get_redis()

    while not stop_event.is_set():
        try:
            now_ts = time.time()
            due = await redis.eval(POP_DUE_DELAYED_LUA, 1, REDIS_DELAYED_ZSET_KEY, str(now_ts))
            if due:
                pipe = redis.pipeline(transaction=False)
                for raw_item in due:
                    payload = json.loads(raw_item)
                    payload.pop("nonce", None)
                    pipe.xadd(REDIS_STREAM_KEY, {"payload": json.dumps(payload)})
                await pipe.execute()
                if len(due) >= 50:
                    continue

            await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("delayed_scheduler_error", error=str(exc))
            await asyncio.sleep(1.0)


async def run_reaper_and_safety_net(stop_event: asyncio.Event) -> None:
    """Mark 60s silent riders offline in Postgres and rescue any unboosted >300s READY orders."""
    redis = get_redis()
    session_factory = get_session_factory()
    settings = get_settings()

    while not stop_event.is_set():
        try:
            now_ts = time.time()
            cutoff = now_ts - settings.rider_offline_ttl_seconds
            stale_ids = await redis.zrangebyscore(RIDERS_LAST_SEEN_KEY, "-inf", cutoff)
            if stale_ids:
                still_alive = await redis.mget([rider_online_key(str(rid)) for rid in stale_ids])
                expired_ids = [
                    str(rid)
                    for rid, alive in zip(stale_ids, still_alive, strict=True)
                    if not alive
                ]
                if expired_ids:
                    pipe = redis.pipeline(transaction=False)
                    pipe.zrem(RIDERS_GEO_KEY, *expired_ids)
                    pipe.zrem(RIDERS_LAST_SEEN_KEY, *expired_ids)
                    await pipe.execute()
                    async with session_factory() as db:
                        await db.execute(
                            update(Rider)
                            .where(Rider.id.in_(expired_ids))
                            .values(is_online=False)
                        )
                        await db.commit()

            # Safety net: re-enqueue unassigned READY orders older than 300s lacking boost.
            async with session_factory() as db:
                unboosted = (
                    await db.execute(
                        select(Order.id, Order.ready_at).where(
                            Order.status == "READY",
                            Order.rider_id.is_(None),
                            Order.boost_applied.is_(False),
                            Order.ready_at.is_not(None),
                        )
                    )
                ).all()
            now_dt = utcnow()
            for oid, ready_at in unboosted:
                elapsed = (now_dt - ready_at).total_seconds()
                if settings.dispatch_boost_after_seconds <= elapsed < 3600:
                    dedup = await redis.set(f"dispatch:safety:{oid}", "1", ex=30, nx=True)
                    if dedup:
                        await enqueue_dispatch(order_id=oid, reason="boost_safety_net")

            await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("reaper_safety_net_error", error=str(exc))
            await asyncio.sleep(2.0)
